//! Strictly read-only SQLite consistent baseline snapshotter and isolated phase-copy helpers.
use super::{bundle::BoxError, progress::ProgressEmitter};
use rusqlite::{Connection, OpenFlags, backup};
use serde::Serialize;
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

const BACKUP_PAGES_PER_STEP: i32 = 4096;
const BACKUP_BUSY_PAUSE: Duration = Duration::from_millis(5);
const BACKUP_MAX_BUSY_WAIT: Duration = Duration::from_secs(60);
const FULL_CAS_COPY_LIMIT: usize = 4096;

static PHASE_COPY_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug, Serialize)]
pub struct SnapshotMeta {
    pub pages_copied: u64,
    pub total_pages: u64,
    pub snapshot_ms: f64,
}

#[derive(Clone, Debug, Serialize)]
pub struct BaselineWorkspace {
    pub workspace_id: String,
    pub epoch: String,
    pub head: i64,
    pub change_head: i64,
}

#[derive(Clone, Debug, Serialize)]
pub struct PrivateCasCopySummary {
    pub full_copy: bool,
    pub objects_copied: usize,
    pub manifests_copied: usize,
}

/// Remove a SQLite database file and its `-wal` / `-shm` sidecars if present.
pub fn remove_sqlite_and_sidecars(db_path: &Path) -> Result<(), BoxError> {
    for suffix in ["", "-wal", "-shm"] {
        let mut os = db_path.as_os_str().to_os_string();
        os.push(suffix);
        let p = PathBuf::from(os);
        if p.exists() {
            fs::remove_file(&p)?;
        }
    }
    Ok(())
}

/// Validate that `src_path` exists, is a readable regular file, and return its canonical path.
pub fn validate_readable_sqlite_source(src_path: &Path) -> Result<PathBuf, BoxError> {
    let meta = fs::metadata(src_path).map_err(|err| {
        format!(
            "source SQLite database is missing or inaccessible ({}): {err}",
            src_path.display()
        )
    })?;
    if !meta.is_file() {
        return Err(format!(
            "source SQLite path is not a regular file: {}",
            src_path.display()
        )
        .into());
    }
    // Verify readability explicitly before passing to SQLite so permission errors are unambiguous.
    fs::File::open(src_path).map_err(|err| {
        format!(
            "source SQLite database is unreadable ({}): {err}",
            src_path.display()
        )
    })?;
    Ok(fs::canonicalize(src_path).unwrap_or_else(|_| src_path.to_path_buf()))
}

/// Open a SQLite database strictly read-only without `mode=rwc` and without `immutable=1`.
pub fn open_sqlite_readonly(src_path: &Path) -> Result<Connection, BoxError> {
    let canonical = validate_readable_sqlite_source(src_path)?;
    let conn = Connection::open_with_flags(
        &canonical,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|err| {
        format!(
            "failed to open SQLite source read-only ({}): {err}",
            canonical.display()
        )
    })?;
    conn.busy_timeout(Duration::from_secs(30))?;
    conn.execute_batch("PRAGMA query_only = ON;")?;
    Ok(conn)
}

/// Capture a consistent point-in-time snapshot of `src_path` (including committed WAL frames)
/// into `dest_path` using a strictly read-only connection and SQLite's Online Backup API.
///
/// Guarantees:
/// - Never opens `src_path` with `mode=rwc` or `immutable=1`.
/// - Never issues checkpoints or writes to `src_path`.
/// - Fails explicitly when `src_path` is missing or unreadable.
pub fn snapshot_sqlite_readonly(
    src_path: &Path,
    dest_path: &Path,
    progress: Option<&ProgressEmitter>,
) -> Result<SnapshotMeta, BoxError> {
    let start = Instant::now();
    if let Some(p) = progress {
        p.emit_transition("snapshot", None, 0, 0, Some("opening_readonly_source"));
    }

    let src = open_sqlite_readonly(src_path)?;

    if let Some(parent) = dest_path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    remove_sqlite_and_sidecars(dest_path)?;

    let mut dst = Connection::open_with_flags(
        dest_path,
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|err| {
        format!(
            "failed to create snapshot destination ({}): {err}",
            dest_path.display()
        )
    })?;

    let total_pages: u64;
    let pages_copied: u64;
    let mut busy_elapsed = Duration::ZERO;

    {
        let backup = backup::Backup::new(&src, &mut dst)
            .map_err(|err| format!("sqlite online backup init failed: {err}"))?;
        loop {
            match backup
                .step(BACKUP_PAGES_PER_STEP)
                .map_err(|err| format!("sqlite online backup step failed: {err}"))?
            {
                backup::StepResult::Done => {
                    let prog = backup.progress();
                    total_pages = u64::try_from(prog.pagecount.max(0)).unwrap_or(0);
                    pages_copied = total_pages;
                    break;
                }
                backup::StepResult::More => {
                    busy_elapsed = Duration::ZERO;
                    let prog = backup.progress();
                    let cur_total = u64::try_from(prog.pagecount.max(0)).unwrap_or(0);
                    let remaining = u64::try_from(prog.remaining.max(0)).unwrap_or(0);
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
                    return Err(format!("unexpected sqlite online backup step result: {other:?}").into());
                }
            }
        }
    }

    dst.close()
        .map_err(|(_, err)| format!("failed to close snapshot destination: {err}"))?;
    src.close()
        .map_err(|(_, err)| format!("failed to close read-only source: {err}"))?;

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
    })
}

/// Resolve workspace metadata (`workspace_id`, `epoch`, `head`, `change_head`) strictly
/// from the consistent baseline snapshot, never from the live source DB.
pub fn resolve_baseline_workspace(
    baseline_path: &Path,
    explicit_space_id: Option<&str>,
) -> Result<BaselineWorkspace, BoxError> {
    let conn = open_sqlite_readonly(baseline_path)?;
    let has_table: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'weft_item_space')",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map(|v| v != 0)?;
    if !has_table {
        return Err(
            "baseline snapshot does not contain table weft_item_space; not a Trove library".into(),
        );
    }

    let mut stmt = conn.prepare(
        "SELECT workspace_id, epoch, head, change_head \
         FROM weft_item_space \
         WHERE app_id = 'trove' \
         ORDER BY workspace_id ASC",
    )?;
    let rows: Vec<BaselineWorkspace> = stmt
        .query_map([], |row| {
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
            0 => Err(
                "no trove workspace found in baseline snapshot; specify --space-id".into(),
            ),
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
/// derives its own isolated private copy.
pub struct BaselineSnapshot {
    dir: tempfile::TempDir,
    baseline_path: PathBuf,
    pub workspace: BaselineWorkspace,
    pub meta: SnapshotMeta,
}

impl BaselineSnapshot {
    /// Capture a consistent read-only snapshot from `src_path` on a blocking worker,
    /// then resolve `workspace_id`, `epoch`, `head`, and `change_head` from the baseline.
    pub async fn capture(
        src_path: &Path,
        explicit_space_id: Option<String>,
        progress: Option<ProgressEmitter>,
    ) -> Result<Self, BoxError> {
        let src_owned = src_path.to_path_buf();
        tokio::task::spawn_blocking(move || -> Result<Self, BoxError> {
            let dir = tempfile::tempdir()?;
            let baseline_path = dir.path().join("baseline.sqlite");
            let meta = snapshot_sqlite_readonly(&src_owned, &baseline_path, progress.as_ref())?;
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

    /// Derive a fresh private writable SQLite copy strictly from the quiescent baseline copy.
    /// Uses `fs::copy` (APFS CoW `clonefile` on macOS) so each phase starts from identical
    /// committed state with zero writes to the baseline or the original source DB.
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
        let dest = self.dir.path().join(format!("phase-{safe_label}-{seq}.sqlite"));
        self.derive_copy_to(&dest)?;
        Ok(dest)
    }

    /// Copy the quiescent baseline SQLite file to a caller-provided destination path.
    pub fn derive_copy_to(&self, dest_path: &Path) -> Result<(), BoxError> {
        if let Some(parent) = dest_path.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent)?;
        }
        remove_sqlite_and_sidecars(dest_path)?;
        fs::copy(&self.baseline_path, dest_path)?;
        #[cfg(unix)]
        fs::set_permissions(dest_path, fs::Permissions::from_mode(0o600))?;
        Ok(())
    }

    /// Sample up to `limit` distinct ready/existing file hashes from the baseline snapshot
    /// for bounded private CAS staging on huge production libraries.
    pub fn sample_file_hashes(&self, limit: usize) -> Result<Vec<String>, BoxError> {
        let conn = open_sqlite_readonly(&self.baseline_path)?;
        let has_item: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'weft_item')",
                [],
                |row| row.get::<_, i64>(0),
            )
            .map(|v| v != 0)?;
        if !has_item {
            return Ok(Vec::new());
        }
        let mut stmt = conn.prepare(
            "SELECT DISTINCT file_hash FROM weft_item \
             WHERE alive != 0 AND file_hash IS NOT NULL AND file_hash != '' \
             ORDER BY file_hash ASC LIMIT ?1",
        )?;
        let hashes = stmt
            .query_map([limit as i64], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(hashes)
    }
}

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

fn copy_regular_tree(src_root: &Path, dst_root: &Path) -> Result<usize, BoxError> {
    if !src_root.is_dir() {
        return Ok(0);
    }
    let mut copied = 0usize;
    let mut stack = vec![(src_root.to_path_buf(), dst_root.to_path_buf())];
    while let Some((src_dir, dst_dir)) = stack.pop() {
        fs::create_dir_all(&dst_dir)?;
        for entry in fs::read_dir(&src_dir)? {
            let entry = entry?;
            let src_path = entry.path();
            let dst_path = dst_dir.join(entry.file_name());
            let meta = fs::symlink_metadata(&src_path)?;
            if meta.is_dir() {
                stack.push((src_path, dst_path));
            } else if meta.is_file() {
                fs::copy(&src_path, &dst_path)?;
                copied += 1;
            }
        }
    }
    Ok(copied)
}

fn copy_single_sharded(src_root: &Path, dst_root: &Path, subdir: &str, hash: &str) -> Result<bool, BoxError> {
    if hash.len() < 4 {
        return Ok(false);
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
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::copy(&src, &dst)?;
    Ok(true)
}

/// Create a private writable CAS directory strictly from read-only copies of `src_cas`
/// without opening `FileStore` on `src_cas`, creating lock files, or modifying source inodes.
///
/// For small/test CAS trees (<= 4,096 objects), copies all `objects/` and `manifests/`.
/// For large production CAS trees (> 4,096 objects), copies only the explicitly sampled hashes
/// so live mutation phases remain fast and isolated.
pub fn prepare_private_cas_copy(
    src_cas: &Path,
    dst_cas: &Path,
    sampled_hashes: &[String],
) -> Result<PrivateCasCopySummary, BoxError> {
    let meta = fs::metadata(src_cas).map_err(|err| {
        format!(
            "source CAS root is missing or inaccessible ({}): {err}",
            src_cas.display()
        )
    })?;
    if !meta.is_dir() {
        return Err(format!("source CAS root is not a directory: {}", src_cas.display()).into());
    }

    fs::create_dir_all(dst_cas)?;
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
