//! Strictly read-only SQLite consistent baseline snapshotter, SeaQuery rusqlite helpers,
//! isolated `0700`/`0600` phase copies, peer-replication disabling, and validated CAS staging.
use super::bundle::BoxError;
#[cfg(any(target_os = "macos", test))]
use super::progress::ProgressEmitter;
#[cfg(any(target_os = "macos", test))]
use rusqlite::backup;
use rusqlite::{Connection, OpenFlags, types::Value as SqliteValue};
use sea_orm::sea_query::{
    Alias, Expr, ExprTrait, Query, SelectStatement, SqliteQueryBuilder, Value as SeaValue,
};
#[cfg(any(target_os = "macos", test))]
use sea_orm::sea_query::{DeleteStatement, Order};
#[cfg(any(target_os = "macos", test))]
use serde::Serialize;
#[cfg(any(target_os = "macos", test))]
use std::{
    collections::BTreeSet,
    sync::atomic::{AtomicU64, Ordering},
    time::Instant,
};
use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    io,
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};

#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};

#[cfg(any(target_os = "macos", test))]
const BACKUP_PAGES_PER_STEP: i32 = 4096;
#[cfg(any(target_os = "macos", test))]
const BACKUP_BUSY_PAUSE: Duration = Duration::from_millis(5);
#[cfg(any(target_os = "macos", test))]
const BACKUP_MAX_BUSY_WAIT: Duration = Duration::from_secs(60);
#[cfg(any(target_os = "macos", test))]
const FULL_CAS_COPY_LIMIT: usize = 4096;
const IDLE_STAGE_MAX_RETRIES: usize = 3;

#[cfg(any(target_os = "macos", test))]
static PHASE_COPY_SEQ: AtomicU64 = AtomicU64::new(0);

#[cfg(any(target_os = "macos", test))]
#[derive(Clone, Debug, Serialize)]
pub struct SnapshotMeta {
    pub pages_copied: u64,
    pub total_pages: u64,
    pub snapshot_ms: f64,
    pub staged_idle_copy: bool,
}

#[cfg(any(target_os = "macos", test))]
#[derive(Clone, Debug, Serialize)]
pub struct BaselineWorkspace {
    pub workspace_id: String,
    pub epoch: String,
    pub head: i64,
    pub change_head: i64,
}

#[cfg(any(target_os = "macos", test))]
#[derive(Clone, Debug, Serialize)]
pub struct PrivateCasCopySummary {
    pub full_copy: bool,
    pub objects_copied: usize,
    pub manifests_copied: usize,
}

/// Strictly validate a 64-character lowercase hex BLAKE3 CAS hash before constructing shard paths.
pub fn is_valid_cas_hash(hash: &str) -> bool {
    hash.len() == 64 && hash.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Sanitize a path argument for error messages so mistaken DSNs/URIs with embedded credentials
/// or sensitive directory names are never echoed into diagnostics.
pub fn sanitized_path_label(path: &Path) -> String {
    let raw = path.to_string_lossy();
    if raw.contains("://") || raw.contains('@') || raw.contains('?') || raw.contains('=') {
        return "[redacted-uri-or-dsn]".to_owned();
    }
    let basename = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("sqlite-file");
    let clean: String = basename
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-'))
        .take(64)
        .collect();
    if clean.is_empty() {
        "sqlite-file".to_owned()
    } else {
        clean
    }
}

/// Convert a SeaQuery `Value` into a `rusqlite::types::Value`.
fn sea_value_to_sqlite(value: SeaValue) -> Result<SqliteValue, BoxError> {
    Ok(match value {
        SeaValue::Bool(Some(b)) => SqliteValue::Integer(i64::from(b)),
        SeaValue::TinyInt(Some(v)) => SqliteValue::Integer(i64::from(v)),
        SeaValue::SmallInt(Some(v)) => SqliteValue::Integer(i64::from(v)),
        SeaValue::Int(Some(v)) => SqliteValue::Integer(i64::from(v)),
        SeaValue::BigInt(Some(v)) => SqliteValue::Integer(v),
        SeaValue::TinyUnsigned(Some(v)) => SqliteValue::Integer(i64::from(v)),
        SeaValue::SmallUnsigned(Some(v)) => SqliteValue::Integer(i64::from(v)),
        SeaValue::Unsigned(Some(v)) => SqliteValue::Integer(i64::from(v)),
        SeaValue::BigUnsigned(Some(v)) => SqliteValue::Integer(
            i64::try_from(v).map_err(|_| "u64 parameter exceeds SQLite INTEGER range")?,
        ),
        SeaValue::Float(Some(v)) => SqliteValue::Real(f64::from(v)),
        SeaValue::Double(Some(v)) => SqliteValue::Real(v),
        SeaValue::String(Some(s)) => SqliteValue::Text(s),
        SeaValue::Char(Some(c)) => SqliteValue::Text(c.to_string()),
        SeaValue::Bytes(Some(b)) => SqliteValue::Blob(b),
        SeaValue::Bool(None)
        | SeaValue::TinyInt(None)
        | SeaValue::SmallInt(None)
        | SeaValue::Int(None)
        | SeaValue::BigInt(None)
        | SeaValue::TinyUnsigned(None)
        | SeaValue::SmallUnsigned(None)
        | SeaValue::Unsigned(None)
        | SeaValue::BigUnsigned(None)
        | SeaValue::Float(None)
        | SeaValue::Double(None)
        | SeaValue::String(None)
        | SeaValue::Char(None)
        | SeaValue::Bytes(None) => SqliteValue::Null,
        other => {
            return Err(format!("unsupported SeaQuery SQLite parameter type: {other:?}").into());
        }
    })
}

/// Build a SeaQuery `SelectStatement` for execution with `rusqlite`.
pub fn sea_select_to_rusqlite(
    stmt: &SelectStatement,
) -> Result<(String, Vec<SqliteValue>), BoxError> {
    let (sql, values) = stmt.build(SqliteQueryBuilder);
    let params = values
        .into_iter()
        .map(sea_value_to_sqlite)
        .collect::<Result<Vec<_>, _>>()?;
    Ok((sql, params))
}

/// Build a SeaQuery `DeleteStatement` for execution with `rusqlite`.
#[cfg(any(target_os = "macos", test))]
pub fn sea_delete_to_rusqlite(
    stmt: &DeleteStatement,
) -> Result<(String, Vec<SqliteValue>), BoxError> {
    let (sql, values) = stmt.build(SqliteQueryBuilder);
    let params = values
        .into_iter()
        .map(sea_value_to_sqlite)
        .collect::<Result<Vec<_>, _>>()?;
    Ok((sql, params))
}

/// Check whether a table exists in `sqlite_master` using SeaQuery.
pub fn sqlite_table_exists(conn: &Connection, table: &str) -> Result<bool, BoxError> {
    let query = Query::select()
        .expr(Expr::val(1_i64))
        .from(Alias::new("sqlite_master"))
        .and_where(Expr::col(Alias::new("type")).eq("table"))
        .and_where(Expr::col(Alias::new("name")).eq(table))
        .limit(1)
        .to_owned();
    let (sql, params) = sea_select_to_rusqlite(&query)?;
    let refs: Vec<&dyn rusqlite::ToSql> =
        params.iter().map(|v| v as &dyn rusqlite::ToSql).collect();
    let mut prepared = conn.prepare(&sql)?;
    let mut rows = prepared.query(refs.as_slice())?;
    Ok(rows.next()?.is_some())
}

/// Create a private `0700` staging directory atomically at creation time before any file is written.
pub fn create_private_tempdir(prefix: &str) -> Result<tempfile::TempDir, BoxError> {
    let mut builder = tempfile::Builder::new();
    builder.prefix(prefix);
    #[cfg(unix)]
    builder.permissions(fs::Permissions::from_mode(0o700));
    Ok(builder.tempdir()?)
}

fn ensure_private_dir(dir: &Path) -> Result<(), BoxError> {
    if dir.exists() {
        return Ok(());
    }
    let mut builder = DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    builder.mode(0o700);
    builder.create(dir)?;
    Ok(())
}

/// Copy a regular file read-only into a freshly created `0600` destination file
/// (never creating a world-readable intermediate file and never mutating the source).
fn copy_file_private_0600(src_path: &Path, dest_path: &Path) -> Result<(), BoxError> {
    if let Some(parent) = dest_path.parent()
        && !parent.as_os_str().is_empty()
    {
        ensure_private_dir(parent)?;
    }
    if dest_path.exists() {
        fs::remove_file(dest_path)?;
    }
    #[cfg(target_os = "macos")]
    {
        use std::os::macos::fs::MetadataExt as MacMetadataExt;
        use std::os::unix::fs::PermissionsExt;
        use std::process::Command;
        let can_clone = fs::symlink_metadata(src_path)
            .is_ok_and(|meta| meta.is_file() && meta.st_flags() == 0);
        if can_clone
            && let Ok(status) = Command::new("/bin/cp")
                .arg("-c")
                .arg("--")
                .arg(src_path)
                .arg(dest_path)
                .status()
            && status.success()
            && fs::set_permissions(dest_path, fs::Permissions::from_mode(0o600)).is_ok()
        {
            return Ok(());
        }
        let _ = fs::remove_file(dest_path);
    }
    let mut src = File::open(src_path)?;
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    opts.mode(0o600);
    let mut dst = opts.open(dest_path)?;
    io::copy(&mut src, &mut dst)?;
    dst.sync_data()?;
    Ok(())
}

#[cfg(any(target_os = "macos", test))]
fn precreate_private_file_0600(dest_path: &Path) -> Result<(), BoxError> {
    if let Some(parent) = dest_path.parent()
        && !parent.as_os_str().is_empty()
    {
        ensure_private_dir(parent)?;
    }
    remove_sqlite_and_sidecars(dest_path)?;
    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    opts.mode(0o600);
    let _file = opts.open(dest_path)?;
    Ok(())
}

fn sidecar_path(base: &Path, suffix: &str) -> PathBuf {
    let mut os = base.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

/// Remove a SQLite database file and its `-wal` / `-shm` sidecars if present.
pub fn remove_sqlite_and_sidecars(db_path: &Path) -> Result<(), BoxError> {
    for suffix in ["", "-wal", "-shm"] {
        let p = sidecar_path(db_path, suffix);
        if p.exists() {
            fs::remove_file(&p)?;
        }
    }
    Ok(())
}

/// Validate that `src_path` exists, is a readable regular file, and return its canonical path.
/// Never echoes raw DSN/credential strings in error diagnostics.
pub fn validate_readable_sqlite_source(src_path: &Path) -> Result<PathBuf, BoxError> {
    let raw = src_path.to_string_lossy();
    if raw.contains("://") {
        return Err(
            "expected a local SQLite file path, not a URI or DSN ([redacted-uri-or-dsn])".into(),
        );
    }
    let label = sanitized_path_label(src_path);
    let meta = fs::metadata(src_path).map_err(|err| {
        format!("source SQLite database is missing or inaccessible ({label}): {err}")
    })?;
    if !meta.is_file() {
        return Err(format!("source SQLite path is not a regular file ({label})").into());
    }
    File::open(src_path)
        .map_err(|err| format!("source SQLite database is unreadable ({label}): {err}"))?;
    Ok(fs::canonicalize(src_path).unwrap_or_else(|_| src_path.to_path_buf()))
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct FileStabilitySig {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    len: u64,
    modified: Option<SystemTime>,
}

fn file_stability_sig(path: &Path) -> Result<Option<FileStabilitySig>, BoxError> {
    match fs::metadata(path) {
        Ok(meta) => Ok(Some(FileStabilitySig {
            #[cfg(unix)]
            dev: meta.dev(),
            #[cfg(unix)]
            ino: meta.ino(),
            len: meta.len(),
            modified: meta.modified().ok(),
        })),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err.into()),
    }
}

/// Read-only SQLite connection wrapper that guarantees zero sidecar creation/mutation in the
/// source directory:
/// - When `-shm` is absent (idle DB or empty/absent `-wal`), stages a stability-verified copy
///   inside a private `0700` tempdir before opening SQLite.
/// - When `-shm` already exists (active concurrent writer), opens `SQLITE_OPEN_READ_ONLY` +
///   `PRAGMA query_only = ON` directly without `mode=rwc` or `immutable=1`.
pub struct ReadOnlySqliteHandle {
    pub conn: Connection,
    #[cfg(any(target_os = "macos", test))]
    pub staged_idle_copy: bool,
    _staging_dir: Option<tempfile::TempDir>,
}

impl ReadOnlySqliteHandle {
    pub fn open(src_path: &Path) -> Result<Self, BoxError> {
        let canonical = validate_readable_sqlite_source(src_path)?;
        let wal_path = sidecar_path(&canonical, "-wal");
        let shm_path = sidecar_path(&canonical, "-shm");

        // When no `-shm` exists, avoid opening SQLite directly in the source directory so
        // SQLite WAL recovery never creates a `-shm` or 0-byte `-wal` sidecar in the source dir.
        for _attempt in 0..IDLE_STAGE_MAX_RETRIES {
            if shm_path.exists() {
                break;
            }
            let main_before = file_stability_sig(&canonical)?.ok_or_else(|| {
                format!(
                    "source SQLite vanished ({})",
                    sanitized_path_label(&canonical)
                )
            })?;
            let wal_before = file_stability_sig(&wal_path)?;
            if shm_path.exists() {
                break;
            }

            let stage_dir = create_private_tempdir("trove-ro-stage-")?;
            let staged_db = stage_dir.path().join("staged.sqlite");
            copy_file_private_0600(&canonical, &staged_db)?;
            if wal_before.is_some() {
                let staged_wal = sidecar_path(&staged_db, "-wal");
                if let Err(err) = copy_file_private_0600(&wal_path, &staged_wal)
                    && !wal_path.exists()
                {
                    // WAL vanished concurrently (e.g. a writer closed); retry stability loop.
                    let _ = err;
                    continue;
                }
            }

            let main_after = file_stability_sig(&canonical)?;
            let wal_after = file_stability_sig(&wal_path)?;
            let shm_appeared = shm_path.exists();
            if !shm_appeared && main_after.as_ref() == Some(&main_before) && wal_after == wal_before
            {
                // Open the private staged copy. If a non-empty WAL was copied without `-shm`,
                // SQLite needs to build a local `-shm` inside our private `0700` staging dir
                // (never in the source dir) to replay committed WAL frames cleanly.
                let open_flags = if wal_before.as_ref().is_some_and(|w| w.len > 0) {
                    OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX
                } else {
                    OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX
                };
                let conn = Connection::open_with_flags(&staged_db, open_flags).map_err(|err| {
                    format!(
                        "failed to open staged SQLite copy ({}): {err}",
                        sanitized_path_label(&canonical)
                    )
                })?;
                conn.busy_timeout(Duration::from_secs(30))?;
                conn.execute_batch("PRAGMA query_only = ON;")?;
                return Ok(Self {
                    conn,
                    #[cfg(any(target_os = "macos", test))]
                    staged_idle_copy: true,
                    _staging_dir: Some(stage_dir),
                });
            }
        }

        // Active concurrent writer (`-shm` present): open strictly read-only without `immutable=1`.
        let conn = Connection::open_with_flags(
            &canonical,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(|err| {
            format!(
                "failed to open SQLite source read-only ({}): {err}",
                sanitized_path_label(&canonical)
            )
        })?;
        conn.busy_timeout(Duration::from_secs(30))?;
        conn.execute_batch("PRAGMA query_only = ON;")?;
        Ok(Self {
            conn,
            #[cfg(any(target_os = "macos", test))]
            staged_idle_copy: false,
            _staging_dir: None,
        })
    }
}

/// Open a SQLite file strictly read-only directly (for private already-isolated baseline/scratch files).
#[cfg(any(target_os = "macos", test))]
pub fn open_sqlite_readonly(src_path: &Path) -> Result<Connection, BoxError> {
    let canonical = validate_readable_sqlite_source(src_path)?;
    let conn = Connection::open_with_flags(
        &canonical,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|err| {
        format!(
            "failed to open SQLite file read-only ({}): {err}",
            sanitized_path_label(&canonical)
        )
    })?;
    conn.busy_timeout(Duration::from_secs(30))?;
    conn.execute_batch("PRAGMA query_only = ON;")?;
    Ok(conn)
}

/// Clear all `weft_pairing` rows on a disposable benchmark/scale-gate copy BEFORE `Owner` or
/// `FileHost` opens it, preventing synthetic writes from ever replicating to a live peer under
/// the source replica's writer identity and scrubbing peer credentials from scratch copies.
#[cfg(any(target_os = "macos", test))]
pub fn disable_peer_replication(disposable_db_path: &Path) -> Result<usize, BoxError> {
    let conn = Connection::open_with_flags(
        disposable_db_path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|err| {
        format!(
            "failed to open disposable copy to disable peer replication ({}): {err}",
            sanitized_path_label(disposable_db_path)
        )
    })?;
    conn.busy_timeout(Duration::from_secs(30))?;
    let removed = if sqlite_table_exists(&conn, "weft_pairing")? {
        let delete = Query::delete()
            .from_table(Alias::new("weft_pairing"))
            .to_owned();
        let (sql, params) = sea_delete_to_rusqlite(&delete)?;
        let refs: Vec<&dyn rusqlite::ToSql> =
            params.iter().map(|v| v as &dyn rusqlite::ToSql).collect();
        conn.execute(&sql, refs.as_slice())?
    } else {
        0
    };
    // Flush any WAL frames created on this disposable copy into the main `.sqlite` file
    // and switch to DELETE journal mode so subsequent file copies are self-contained.
    let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA journal_mode = DELETE;");
    conn.close().map_err(|(_, err)| {
        format!("failed to close disposable copy after disabling pairings: {err}")
    })?;
    Ok(removed)
}

/// Capture a consistent point-in-time snapshot of `src_path` (including committed WAL frames)
/// into `dest_path` using SQLite's Online Backup API with zero writes or sidecar mutations to `src_path`.
///
/// Guarantees:
/// - Never opens `src_path` with `mode=rwc` or `immutable=1`.
/// - When `-shm` is absent, stages a stability-verified copy in a `0700` dir so SQLite never
///   creates `-wal` or `-shm` in the source directory.
/// - Pins a single read transaction (`BEGIN DEFERRED` + read) on the source handle across all
///   `Backup::step` calls so concurrent writers cannot trigger infinite backup restarts.
/// - Pre-creates `dest_path` with `0600` permissions before copying any bytes.
#[cfg(any(target_os = "macos", test))]
pub fn snapshot_sqlite_readonly(
    src_path: &Path,
    dest_path: &Path,
    progress: Option<&ProgressEmitter>,
) -> Result<SnapshotMeta, BoxError> {
    let start = Instant::now();
    if let Some(p) = progress {
        p.emit_transition("snapshot", None, 0, 0, Some("opening_readonly_source"));
    }

    let handle = ReadOnlySqliteHandle::open(src_path)?;
    let staged_idle_copy = handle.staged_idle_copy;

    // Pin one consistent WAL snapshot across all Backup::step calls.
    handle.conn.execute_batch("BEGIN DEFERRED;")?;
    let pin_query = Query::select()
        .expr(Expr::col(Alias::new("name")).count())
        .from(Alias::new("sqlite_master"))
        .to_owned();
    let (pin_sql, pin_params) = sea_select_to_rusqlite(&pin_query)?;
    let pin_refs: Vec<&dyn rusqlite::ToSql> = pin_params
        .iter()
        .map(|v| v as &dyn rusqlite::ToSql)
        .collect();
    let _: i64 = handle
        .conn
        .query_row(&pin_sql, pin_refs.as_slice(), |row| row.get(0))?;

    // Create destination file with `0600` BEFORE writing any database bytes.
    precreate_private_file_0600(dest_path)?;

    let mut dst = Connection::open_with_flags(
        dest_path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|err| {
        format!(
            "failed to open snapshot destination ({}): {err}",
            sanitized_path_label(dest_path)
        )
    })?;

    let mut busy_elapsed = Duration::ZERO;

    let backup_result = (|| -> Result<(u64, u64), BoxError> {
        let backup = backup::Backup::new(&handle.conn, &mut dst)
            .map_err(|err| format!("sqlite online backup init failed: {err}"))?;
        loop {
            match backup
                .step(BACKUP_PAGES_PER_STEP)
                .map_err(|err| format!("sqlite online backup step failed: {err}"))?
            {
                backup::StepResult::Done => {
                    let prog = backup.progress();
                    let total = u64::try_from(prog.pagecount).unwrap_or(0);
                    return Ok((total, total));
                }
                backup::StepResult::More => {
                    busy_elapsed = Duration::ZERO;
                    let prog = backup.progress();
                    let cur_total = u64::try_from(prog.pagecount).unwrap_or(0);
                    let remaining = u64::try_from(prog.remaining).unwrap_or(0);
                    let cur_copied = cur_total.saturating_sub(remaining);
                    if let Some(p) = progress {
                        p.emit_tick(
                            "snapshot",
                            None,
                            cur_copied,
                            cur_total,
                            Some("online_backup"),
                        );
                    }
                }
                backup::StepResult::Busy | backup::StepResult::Locked => {
                    if busy_elapsed >= BACKUP_MAX_BUSY_WAIT {
                        return Err(format!(
                            "sqlite online backup timed out waiting for source lock ({}s)",
                            BACKUP_MAX_BUSY_WAIT.as_secs()
                        )
                        .into());
                    }
                    std::thread::sleep(BACKUP_BUSY_PAUSE);
                    busy_elapsed += BACKUP_BUSY_PAUSE;
                }
                other => {
                    return Err(
                        format!("unexpected sqlite online backup step result: {other:?}").into(),
                    );
                }
            }
        }
    })();

    let _ = handle.conn.execute_batch("ROLLBACK;");
    dst.close()
        .map_err(|(_, err)| format!("failed to close snapshot destination: {err}"))?;
    drop(handle);

    let (pages_copied, total_pages) = backup_result?;

    #[cfg(unix)]
    fs::set_permissions(dest_path, fs::Permissions::from_mode(0o600))?;

    let snapshot_ms = start.elapsed().as_secs_f64() * 1000.0;
    if let Some(p) = progress {
        p.emit_transition(
            "snapshot_done",
            None,
            pages_copied,
            total_pages,
            Some("baseline_ready"),
        );
    }
    Ok(SnapshotMeta {
        pages_copied,
        total_pages,
        snapshot_ms,
        staged_idle_copy,
    })
}

/// Resolve workspace metadata (`workspace_id`, `epoch`, `head`, `change_head`) strictly
/// from the consistent baseline snapshot using SeaQuery, never from the live source DB.
#[cfg(any(target_os = "macos", test))]
pub fn resolve_baseline_workspace(
    baseline_path: &Path,
    explicit_space_id: Option<&str>,
) -> Result<BaselineWorkspace, BoxError> {
    let conn = open_sqlite_readonly(baseline_path)?;
    if !sqlite_table_exists(&conn, "weft_item_space")? {
        return Err(
            "baseline snapshot does not contain table weft_item_space; not a Trove library".into(),
        );
    }

    let query = Query::select()
        .columns([
            Alias::new("workspace_id"),
            Alias::new("epoch"),
            Alias::new("head"),
            Alias::new("change_head"),
        ])
        .from(Alias::new("weft_item_space"))
        .and_where(Expr::col(Alias::new("app_id")).eq("trove"))
        .order_by(Alias::new("workspace_id"), Order::Asc)
        .to_owned();
    let (sql, params) = sea_select_to_rusqlite(&query)?;
    let refs: Vec<&dyn rusqlite::ToSql> =
        params.iter().map(|v| v as &dyn rusqlite::ToSql).collect();

    let mut stmt = conn.prepare(&sql)?;
    let rows: Vec<BaselineWorkspace> = stmt
        .query_map(refs.as_slice(), |row| {
            Ok(BaselineWorkspace {
                workspace_id: row.get(0)?,
                epoch: row.get(1)?,
                head: row.get(2)?,
                change_head: row.get(3)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;

    if let Some(wanted) = explicit_space_id {
        rows.into_iter()
            .find(|r| r.workspace_id == wanted)
            .ok_or_else(|| {
                format!("workspace_id={wanted:?} not found in baseline snapshot weft_item_space")
                    .into()
            })
    } else {
        match rows.len() {
            0 => Err("no trove workspace found in baseline snapshot; specify --space-id".into()),
            1 => Ok(rows.into_iter().next().unwrap()),
            _ => {
                let ids: Vec<&str> = rows.iter().map(|r| r.workspace_id.as_str()).collect();
                Err(format!(
                    "multiple trove workspaces found in baseline snapshot ({}); specify --space-id explicitly",
                    ids.join(", ")
                )
                .into())
            }
        }
    }
}

/// Self-contained consistent baseline snapshot from which every benchmark/gate phase
/// derives its own isolated private `0600` copy with peer replication disabled.
#[cfg(any(target_os = "macos", test))]
pub struct BaselineSnapshot {
    dir: tempfile::TempDir,
    baseline_path: PathBuf,
    pub workspace: BaselineWorkspace,
    pub meta: SnapshotMeta,
}

#[cfg(any(target_os = "macos", test))]
impl BaselineSnapshot {
    /// Capture a consistent read-only snapshot from `src_path` on a blocking worker,
    /// disable peer replication on the disposable baseline, and resolve `workspace_id`,
    /// `epoch`, `head`, and `change_head` strictly from the baseline.
    pub async fn capture(
        src_path: &Path,
        explicit_space_id: Option<String>,
        progress: Option<ProgressEmitter>,
    ) -> Result<Self, BoxError> {
        let src_owned = src_path.to_path_buf();
        tokio::task::spawn_blocking(move || -> Result<Self, BoxError> {
            let dir = create_private_tempdir("trove-baseline-")?;
            let baseline_path = dir.path().join("baseline.sqlite");
            let meta = snapshot_sqlite_readonly(&src_owned, &baseline_path, progress.as_ref())?;
            let _ = disable_peer_replication(&baseline_path)?;
            let workspace =
                resolve_baseline_workspace(&baseline_path, explicit_space_id.as_deref())?;
            Ok(Self {
                dir,
                baseline_path,
                workspace,
                meta,
            })
        })
        .await
        .map_err(|err| -> BoxError { format!("snapshot worker join error: {err}").into() })?
    }

    /// Derive a fresh private writable `0600` SQLite copy strictly from the quiescent baseline copy
    /// with peer replication disabled.
    pub fn derive_copy(&self, label: &str) -> Result<PathBuf, BoxError> {
        let seq = PHASE_COPY_SEQ.fetch_add(1, Ordering::Relaxed);
        let safe_label: String = label
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let dest = self
            .dir
            .path()
            .join(format!("phase-{safe_label}-{seq}.sqlite"));
        self.derive_copy_to(&dest)?;
        Ok(dest)
    }

    /// Copy the quiescent baseline SQLite file to a caller-provided destination path with `0600`
    /// permissions and disabled peer replication.
    pub fn derive_copy_to(&self, dest_path: &Path) -> Result<(), BoxError> {
        if let Some(parent) = dest_path.parent()
            && !parent.as_os_str().is_empty()
        {
            ensure_private_dir(parent)?;
        }
        remove_sqlite_and_sidecars(dest_path)?;
        copy_file_private_0600(&self.baseline_path, dest_path)?;
        let _ = disable_peer_replication(dest_path)?;
        Ok(())
    }

    /// Sample up to `limit` distinct valid 64-hex file hashes from the baseline snapshot via SeaQuery.
    pub fn sample_file_hashes(&self, limit: usize) -> Result<Vec<String>, BoxError> {
        let conn = open_sqlite_readonly(&self.baseline_path)?;
        if !sqlite_table_exists(&conn, "weft_item")? {
            return Ok(Vec::new());
        }
        let query = Query::select()
            .distinct()
            .column(Alias::new("file_hash"))
            .from(Alias::new("weft_item"))
            .and_where(Expr::col(Alias::new("alive")).ne(0_i64))
            .and_where(Expr::col(Alias::new("file_hash")).is_not_null())
            .and_where(Expr::col(Alias::new("file_hash")).ne(""))
            .order_by(Alias::new("file_hash"), Order::Asc)
            .limit(limit as u64)
            .to_owned();
        let (sql, params) = sea_select_to_rusqlite(&query)?;
        let refs: Vec<&dyn rusqlite::ToSql> =
            params.iter().map(|v| v as &dyn rusqlite::ToSql).collect();
        let mut stmt = conn.prepare(&sql)?;
        let hashes: Vec<String> = stmt
            .query_map(refs.as_slice(), |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .filter(|h| is_valid_cas_hash(h))
            .collect();
        Ok(hashes)
    }
}

#[cfg(any(target_os = "macos", test))]
fn count_regular_files_up_to(root: &Path, cap: usize) -> Result<usize, BoxError> {
    if !root.is_dir() {
        return Ok(0);
    }
    let mut total = 0usize;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let path = entry.path();
            let meta = fs::symlink_metadata(&path)?;
            if meta.is_dir() {
                stack.push(path);
            } else if meta.is_file() {
                total += 1;
                if total > cap {
                    return Ok(total);
                }
            }
        }
    }
    Ok(total)
}

#[cfg(any(target_os = "macos", test))]
fn copy_regular_tree(src_root: &Path, dst_root: &Path) -> Result<usize, BoxError> {
    if !src_root.is_dir() {
        return Ok(0);
    }
    let mut copied = 0usize;
    let mut stack = vec![(src_root.to_path_buf(), dst_root.to_path_buf())];
    while let Some((src_dir, dst_dir)) = stack.pop() {
        ensure_private_dir(&dst_dir)?;
        for entry in fs::read_dir(&src_dir)? {
            let entry = entry?;
            let src_path = entry.path();
            let dst_path = dst_dir.join(entry.file_name());
            let meta = fs::symlink_metadata(&src_path)?;
            if meta.is_dir() {
                stack.push((src_path, dst_path));
            } else if meta.is_file() {
                copy_file_private_0600(&src_path, &dst_path)?;
                copied += 1;
            }
        }
    }
    Ok(copied)
}

#[cfg(any(target_os = "macos", test))]
pub(super) fn copy_single_sharded(
    src_root: &Path,
    dst_root: &Path,
    subdir: &str,
    hash: &str,
) -> Result<bool, BoxError> {
    if !is_valid_cas_hash(hash) {
        return Err("invalid CAS hash (expected 64 lowercase hex digits): rejected".into());
    }
    let rel = Path::new(subdir)
        .join(&hash[0..2])
        .join(&hash[2..4])
        .join(hash);
    let src = src_root.join(&rel);
    if !fs::symlink_metadata(&src).is_ok_and(|m| m.is_file()) {
        return Ok(false);
    }
    let dst = dst_root.join(&rel);
    copy_file_private_0600(&src, &dst)?;
    Ok(true)
}

/// Create a private writable `0700` CAS directory strictly from read-only copies of `src_cas`
/// without opening `FileStore` on `src_cas`, creating lock files, or modifying source inodes.
#[cfg(any(target_os = "macos", test))]
pub fn prepare_private_cas_copy(
    src_cas: &Path,
    dst_cas: &Path,
    sampled_hashes: &[String],
) -> Result<PrivateCasCopySummary, BoxError> {
    let meta = fs::metadata(src_cas).map_err(|err| {
        format!(
            "source CAS root is missing or inaccessible ({}): {err}",
            sanitized_path_label(src_cas)
        )
    })?;
    if !meta.is_dir() {
        return Err(format!(
            "source CAS root is not a directory ({})",
            sanitized_path_label(src_cas)
        )
        .into());
    }

    for hash in sampled_hashes {
        if !is_valid_cas_hash(hash) {
            return Err("invalid CAS hash supplied to prepare_private_cas_copy".into());
        }
    }

    ensure_private_dir(dst_cas)?;
    let src_objects = src_cas.join("objects");
    let src_manifests = src_cas.join("manifests");
    let obj_count = count_regular_files_up_to(&src_objects, FULL_CAS_COPY_LIMIT)?;

    if obj_count <= FULL_CAS_COPY_LIMIT {
        let objects_copied = copy_regular_tree(&src_objects, &dst_cas.join("objects"))?;
        let manifests_copied = copy_regular_tree(&src_manifests, &dst_cas.join("manifests"))?;
        return Ok(PrivateCasCopySummary {
            full_copy: true,
            objects_copied,
            manifests_copied,
        });
    }

    let unique: BTreeSet<&str> = sampled_hashes.iter().map(String::as_str).collect();
    let mut objects_copied = 0usize;
    let mut manifests_copied = 0usize;
    for hash in unique {
        if copy_single_sharded(src_cas, dst_cas, "objects", hash)? {
            objects_copied += 1;
        }
        if copy_single_sharded(src_cas, dst_cas, "manifests", hash)? {
            manifests_copied += 1;
        }
    }
    Ok(PrivateCasCopySummary {
        full_copy: false,
        objects_copied,
        manifests_copied,
    })
}
