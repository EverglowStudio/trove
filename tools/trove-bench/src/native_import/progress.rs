//! Low-cardinality atomic progress heartbeat emitter, OS CLOCK_MONOTONIC timing,
//! strict allowlist cursor sanitization, output path collision guards, and background liveness ticking.
use super::{bundle::BoxError, importer::sample_rss_kib, snapshot::sea_select_to_rusqlite};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeSet,
    fs::{self, OpenOptions},
    io::Write,
    path::{Component, Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;

pub const PROGRESS_SCHEMA_VERSION: u32 = 1;
pub const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(2);
pub const MAX_CURSOR_BYTES: usize = 128;
pub const MAX_LABEL_BYTES: usize = 64;

static ATOMIC_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProgressSnapshot {
    pub schema_version: u32,
    pub pid: u32,
    pub updated_at_monotonic_ms: u64,
    pub phase: String,
    pub view: Option<String>,
    pub items_done: u64,
    pub pages_done: u64,
    pub wal_bytes: Option<u64>,
    pub rss_kib: Option<u64>,
    pub cursor: Option<String>,
}

/// Return the OS monotonic clock in milliseconds (`CLOCK_MONOTONIC` on Unix),
/// matching `trove-host` so external watchdogs compare one consistent clock origin.
#[cfg(unix)]
pub fn monotonic_clock_ms() -> u64 {
    match nix::time::clock_gettime(nix::time::ClockId::CLOCK_MONOTONIC) {
        Ok(ts) => {
            let secs = u64::try_from(ts.tv_sec()).unwrap_or(0);
            let nanos = u64::try_from(ts.tv_nsec()).unwrap_or(0);
            secs.saturating_mul(1_000).saturating_add(nanos / 1_000_000)
        }
        Err(_) => 0,
    }
}

#[cfg(not(unix))]
pub fn monotonic_clock_ms() -> u64 {
    use std::sync::OnceLock;
    static START: OnceLock<Instant> = OnceLock::new();
    let start = START.get_or_init(Instant::now);
    u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// Normalize a path lexically while resolving symlinks on its nearest existing ancestor
/// so collision checks catch macOS `/var` vs `/private/var` aliases and non-existent leaves.
pub fn normalize_lexical_path(path: &Path) -> Result<PathBuf, BoxError> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let mut stack: Vec<PathBuf> = Vec::new();
    let mut probe = abs.as_path();
    let base = loop {
        if let Ok(canon) = fs::canonicalize(probe) {
            break canon;
        }
        if let Some(name) = probe.file_name() {
            stack.push(PathBuf::from(name));
        }
        match probe.parent() {
            Some(parent) if parent != probe => probe = parent,
            _ => break PathBuf::from("/"),
        }
    };
    let mut resolved = base;
    for part in stack.into_iter().rev() {
        for comp in part.components() {
            match comp {
                Component::CurDir => {}
                Component::ParentDir => {
                    resolved.pop();
                }
                Component::Normal(s) => resolved.push(s),
                Component::RootDir => resolved = PathBuf::from("/"),
                Component::Prefix(p) => resolved.push(p.as_os_str()),
            }
        }
    }
    Ok(resolved)
}

fn sqlite_sidecar_path(base: &Path, suffix: &str) -> PathBuf {
    let mut os = base.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

/// Validate BEFORE any write that report/heartbeat output files do not collide with
/// each other, with any SQLite database or its `-wal`/`-shm`/`-journal` sidecars,
/// or with any protected CAS/bundle directory.
pub fn validate_output_paths_disjoint(
    outputs: &[(&str, &Path)],
    protected_files: &[(&str, &Path)],
    protected_dirs: &[(&str, &Path)],
) -> Result<(), BoxError> {
    let mut norm_outputs: Vec<(&str, PathBuf)> = Vec::with_capacity(outputs.len());
    for &(label, path) in outputs {
        let norm = normalize_lexical_path(path)?;
        if norm.is_dir() {
            return Err(format!("output path {label} points to an existing directory").into());
        }
        for &(prev_label, ref prev_path) in &norm_outputs {
            if *prev_path == norm {
                return Err(format!(
                    "output paths {prev_label} and {label} must not point to the same file"
                )
                .into());
            }
        }
        norm_outputs.push((label, norm));
    }

    let mut norm_files: Vec<(&str, PathBuf)> = Vec::new();
    for &(label, path) in protected_files {
        let norm = normalize_lexical_path(path)?;
        for suffix in ["", "-wal", "-shm", "-journal"] {
            norm_files.push((label, sqlite_sidecar_path(&norm, suffix)));
        }
    }

    let mut norm_dirs: Vec<(&str, PathBuf)> = Vec::with_capacity(protected_dirs.len());
    for &(label, path) in protected_dirs {
        norm_dirs.push((label, normalize_lexical_path(path)?));
    }

    for &(out_label, ref out_path) in &norm_outputs {
        for &(prot_label, ref prot_file) in &norm_files {
            if out_path == prot_file || prot_file.starts_with(out_path) {
                return Err(format!(
                    "output path {out_label} collides with protected input {prot_label} (or its SQLite sidecars)"
                )
                .into());
            }
        }
        for &(dir_label, ref prot_dir) in &norm_dirs {
            if out_path == prot_dir
                || out_path.starts_with(prot_dir)
                || prot_dir.starts_with(out_path)
            {
                return Err(format!(
                    "output path {out_label} collides with protected directory {dir_label}"
                )
                .into());
            }
        }
    }

    Ok(())
}

/// Atomically serialize JSON to `path` via a same-directory `0600` temp file + fsync + POSIX rename.
pub fn write_json_atomic<T: Serialize>(path: &Path, value: &T) -> Result<(), BoxError> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)?;
    }
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("output.json");
    let seq = ATOMIC_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let tmp_name = format!(".{file_name}.{pid}.{seq}.tmp");
    let tmp_path = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.join(tmp_name),
        _ => PathBuf::from(tmp_name),
    };

    let mut payload = serde_json::to_vec_pretty(value)?;
    payload.push(b'\n');

    let mut opts = OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    opts.mode(0o600);

    let write_res = (|| -> std::io::Result<()> {
        let mut file = opts.open(&tmp_path)?;
        file.write_all(&payload)?;
        file.flush()?;
        file.sync_data()?;
        drop(file);
        fs::rename(&tmp_path, path)?;
        Ok(())
    })();

    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        return Err(err.into());
    }
    Ok(())
}

/// Read the current SQLite WAL file size in bytes (returns `0` if `-wal` does not exist).
pub fn sqlite_wal_bytes(db_path: &Path) -> u64 {
    fs::metadata(sqlite_sidecar_path(db_path, "-wal"))
        .map(|meta| meta.len())
        .unwrap_or(0)
}

/// Best-effort read-only probe counting `weft_mount_derived` rows currently in `phase = 'retiring'`.
/// Returns `None` if the database or table does not exist yet or is momentarily busy.
pub fn sqlite_retiring_generations(db_path: &Path) -> Option<usize> {
    use sea_orm::sea_query::{Alias, Expr, ExprTrait, Query};
    if !db_path.is_file() {
        return None;
    }
    let conn = rusqlite::Connection::open_with_flags(
        db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .ok()?;
    let _ = conn.busy_timeout(Duration::from_millis(20));
    let query = Query::select()
        .expr(Expr::cust("COUNT(*)"))
        .from(Alias::new("weft_mount_derived"))
        .and_where(Expr::col(Alias::new("phase")).eq("retiring"))
        .to_owned();
    let (sql, params) = sea_select_to_rusqlite(&query).ok()?;
    let refs: Vec<&dyn rusqlite::ToSql> =
        params.iter().map(|v| v as &dyn rusqlite::ToSql).collect();
    let count: i64 = conn
        .query_row(&sql, refs.as_slice(), |row| row.get(0))
        .ok()?;
    usize::try_from(count).ok()
}

fn is_sensitive_word(word: &str) -> bool {
    let lower = word.to_ascii_lowercase();
    const SENSITIVE_SUBSTRINGS: &[&str] = &[
        "password",
        "passwd",
        "pwd",
        "secret",
        "token",
        "credential",
        "authorization",
        "auth",
        "cookie",
        "session",
        "signature",
        "sig",
        "api_key",
        "apikey",
        "access_key",
        "private_key",
        "key",
        "dsn",
        "bearer",
        "basic",
    ];
    SENSITIVE_SUBSTRINGS
        .iter()
        .any(|needle| lower.contains(needle))
}

fn is_safe_kv_key(key: &str) -> bool {
    const ALLOWED_KEYS: &[&str] = &[
        "batch",
        "page",
        "chunk",
        "step",
        "phase",
        "stage",
        "view",
        "views",
        "items",
        "rows",
        "done",
        "total",
        "seq",
        "count",
        "dir",
        "entries",
        "objects",
        "manifests",
        "cursor",
    ];
    ALLOWED_KEYS.contains(&key.to_ascii_lowercase().as_str())
}

fn is_allowlisted_value(val: &str) -> bool {
    !val.is_empty()
        && val
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-' | b'/'))
}

fn sanitize_allowlisted_token(token: &str) -> Option<String> {
    if token.is_empty() {
        return None;
    }
    // Reject any URI/DSN, embedded userinfo authority, query/percent-encoding, or delimiter constructs outright.
    if token.contains("://")
        || token.contains('@')
        || token.contains('?')
        || token.contains('&')
        || token.contains(';')
        || token.contains('%')
    {
        return Some("[redacted]".to_owned());
    }
    // Allow strictly allowlisted `safe_key=safe_value` pairs; redact all other `=` tokens.
    if let Some((lhs, rhs)) = token.split_once('=') {
        if !rhs.contains('=')
            && is_safe_kv_key(lhs)
            && is_allowlisted_value(rhs)
            && !is_sensitive_word(rhs)
        {
            return Some(format!("{}={rhs}", lhs.to_ascii_lowercase()));
        }
        return Some("[redacted]".to_owned());
    }
    // Allow strictly allowlisted `safe_prefix:safe_value` pairs; redact unknown `user:secret` / arbitrary colons.
    if let Some((lhs, rhs)) = token.split_once(':') {
        if !rhs.contains(':')
            && is_safe_kv_key(lhs)
            && is_allowlisted_value(rhs)
            && !is_sensitive_word(rhs)
        {
            return Some(format!("{}:{rhs}", lhs.to_ascii_lowercase()));
        }
        return Some("[redacted]".to_owned());
    }
    if is_sensitive_word(token) {
        return Some("[redacted]".to_owned());
    }
    // Reject any token containing characters outside the strict ASCII `[A-Za-z0-9_./-]` allowlist
    // rather than stripping punctuation and leaking fragments of arbitrary text.
    if is_allowlisted_value(token) {
        Some(token.to_owned())
    } else {
        Some("[redacted]".to_owned())
    }
}

fn truncate_ascii_with_ellipsis(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        return input.to_owned();
    }
    if max_bytes <= 3 {
        let cut = input.floor_char_boundary(max_bytes);
        return input[..cut].to_owned();
    }
    let cut = input.floor_char_boundary(max_bytes - 3);
    format!("{}...", &input[..cut])
}

/// Sanitize and length-bound a public heartbeat cursor using a strict character & token allowlist.
/// Rejects URIs/DSNs (even nested), `@` authorities, query strings, arbitrary `=` pairs,
/// auth scheme payloads, and non-allowlisted characters.
pub fn sanitize_cursor(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let mut out = Vec::new();
    let mut redact_next = false;
    for token in cleaned.split_whitespace() {
        if redact_next {
            out.push("[redacted]".to_owned());
            redact_next = false;
            continue;
        }
        let lower = token.to_ascii_lowercase();
        if matches!(lower.as_str(), "bearer" | "basic") {
            out.push("[redacted]".to_owned());
            redact_next = true;
            continue;
        }
        if let Some(clean) = sanitize_allowlisted_token(token) {
            out.push(clean);
        }
    }
    truncate_ascii_with_ellipsis(&out.join(" "), MAX_CURSOR_BYTES)
}

/// Sanitize a low-cardinality phase or view label using a strict ASCII identifier allowlist.
pub fn sanitize_label(raw: &str) -> String {
    if raw.contains("://") || raw.contains('@') || raw.contains('?') || raw.contains('=') {
        return "redacted".to_owned();
    }
    let clean: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
        .take(MAX_LABEL_BYTES)
        .collect();
    if clean.is_empty() {
        "unknown".to_owned()
    } else {
        clean
    }
}

#[derive(Debug)]
struct EmitterState {
    path: Option<PathBuf>,
    wal_watch_db: Option<PathBuf>,
    min_interval: Duration,
    last_emitted_at: Option<Instant>,
    last_monotonic_ms: u64,
    last_phase: String,
    last_view: Option<String>,
    last_items_done: u64,
    last_pages_done: u64,
    last_cursor: Option<String>,
    peak_rss_kib: Option<u64>,
    #[cfg(any(target_os = "macos", test))]
    peak_wal_bytes: Option<u64>,
    #[cfg(any(target_os = "macos", test))]
    peak_retiring_generations: usize,
    #[cfg(any(target_os = "macos", test))]
    rss_samples: usize,
    #[cfg(test)]
    emitted_count: u64,
}

impl EmitterState {
    fn record_samples(&mut self, rss: Option<u64>, wal: Option<u64>, retiring: Option<usize>) {
        if let Some(r) = rss {
            #[cfg(any(target_os = "macos", test))]
            {
                self.rss_samples += 1;
            }
            self.peak_rss_kib = Some(self.peak_rss_kib.map_or(r, |prev| prev.max(r)));
        }
        #[cfg(any(target_os = "macos", test))]
        if let Some(w) = wal {
            self.peak_wal_bytes = Some(self.peak_wal_bytes.map_or(w, |prev| prev.max(w)));
        }
        #[cfg(any(target_os = "macos", test))]
        if let Some(ret) = retiring {
            self.peak_retiring_generations = self.peak_retiring_generations.max(ret);
        }
        #[cfg(not(any(target_os = "macos", test)))]
        let _ = (wal, retiring);
    }
}

/// Scoped drop guard stopping and joining the background liveness heartbeat / resource sampler.
pub struct LivenessGuard {
    stop: Arc<(Mutex<bool>, Condvar)>,
    handle: Option<JoinHandle<()>>,
}

impl Drop for LivenessGuard {
    fn drop(&mut self) {
        {
            let (lock, cvar) = &*self.stop;
            if let Ok(mut stopped) = lock.lock() {
                *stopped = true;
                cvar.notify_all();
            }
        }
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// Thread-safe, serialized, low-cardinality atomic progress heartbeat emitter.
#[derive(Clone, Debug)]
pub struct ProgressEmitter {
    inner: Arc<Mutex<EmitterState>>,
    /// Serializes temp-file write + rename so concurrent workers can never publish stale snapshots out of order.
    publish_lock: Arc<Mutex<()>>,
}

impl ProgressEmitter {
    pub fn new(path: Option<PathBuf>, wal_watch_db: Option<PathBuf>) -> Self {
        Self::with_interval(path, wal_watch_db, DEFAULT_HEARTBEAT_INTERVAL)
    }

    pub fn with_interval(
        path: Option<PathBuf>,
        wal_watch_db: Option<PathBuf>,
        min_interval: Duration,
    ) -> Self {
        Self {
            inner: Arc::new(Mutex::new(EmitterState {
                path,
                wal_watch_db,
                min_interval,
                last_emitted_at: None,
                last_monotonic_ms: 0,
                last_phase: "init".to_owned(),
                last_view: None,
                last_items_done: 0,
                last_pages_done: 0,
                last_cursor: None,
                peak_rss_kib: None,
                #[cfg(any(target_os = "macos", test))]
                peak_wal_bytes: None,
                #[cfg(any(target_os = "macos", test))]
                peak_retiring_generations: 0,
                #[cfg(any(target_os = "macos", test))]
                rss_samples: 0,
                #[cfg(test)]
                emitted_count: 0,
            })),
            publish_lock: Arc::new(Mutex::new(())),
        }
    }

    #[cfg(any(target_os = "macos", test))]
    pub fn set_wal_watch_db(&self, db_path: Option<PathBuf>) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.wal_watch_db = db_path;
        }
    }

    #[cfg(any(target_os = "macos", test))]
    pub fn record_retiring_generations(&self, count: usize) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.peak_retiring_generations = guard.peak_retiring_generations.max(count);
        }
    }

    /// Sample RSS, WAL, and retiring generations without forcing a progress file write.
    pub fn sample_resources(&self) {
        let wal_db = self.inner.lock().ok().and_then(|g| g.wal_watch_db.clone());
        let rss = sample_rss_kib();
        let wal = wal_db.as_deref().map(sqlite_wal_bytes);
        let retiring = wal_db.as_deref().and_then(sqlite_retiring_generations);
        if let Ok(mut guard) = self.inner.lock() {
            guard.record_samples(rss, wal, retiring);
        }
    }

    /// Spawn a scoped background thread that samples RSS/WAL every `sample_interval`
    /// and re-publishes a liveness heartbeat every `publish_interval` (updating
    /// `updated_at_monotonic_ms`, `rss_kib`, and `wal_bytes` without advancing business counters).
    pub fn start_liveness_heartbeat(
        &self,
        sample_interval: Duration,
        publish_interval: Duration,
    ) -> LivenessGuard {
        let stop = Arc::new((Mutex::new(false), Condvar::new()));
        let stop_clone = stop.clone();
        let emitter = self.clone();
        let handle = std::thread::Builder::new()
            .name("progress-liveness".into())
            .spawn(move || {
                let mut last_pub = Instant::now();
                let (lock, cvar) = &*stop_clone;
                let mut stopped = lock.lock().unwrap_or_else(|e| e.into_inner());
                while !*stopped {
                    let (guard, _) = cvar
                        .wait_timeout(stopped, sample_interval)
                        .unwrap_or_else(|e| e.into_inner());
                    stopped = guard;
                    if *stopped {
                        break;
                    }
                    drop(stopped);
                    if last_pub.elapsed() >= publish_interval {
                        emitter.refresh_liveness();
                        last_pub = Instant::now();
                    } else {
                        emitter.sample_resources();
                    }
                    stopped = lock.lock().unwrap_or_else(|e| e.into_inner());
                }
            })
            .ok();
        LivenessGuard { stop, handle }
    }

    /// Refresh liveness (`updated_at_monotonic_ms`, `rss_kib`, `wal_bytes`) without advancing counters.
    pub fn refresh_liveness(&self) {
        let _pub_guard = match self.publish_lock.lock() {
            Ok(g) => g,
            Err(_) => return,
        };
        let wal_db = self.inner.lock().ok().and_then(|g| g.wal_watch_db.clone());
        let rss_kib = sample_rss_kib();
        let wal_bytes = wal_db.as_deref().map(sqlite_wal_bytes);
        let retiring = wal_db.as_deref().and_then(sqlite_retiring_generations);

        let (path, snapshot) = {
            let Ok(mut guard) = self.inner.lock() else {
                return;
            };
            guard.record_samples(rss_kib, wal_bytes, retiring);
            let monotonic_ms = monotonic_clock_ms().max(guard.last_monotonic_ms);
            guard.last_monotonic_ms = monotonic_ms;
            guard.last_emitted_at = Some(Instant::now());
            #[cfg(test)]
            {
                guard.emitted_count += 1;
            }

            let snap = ProgressSnapshot {
                schema_version: PROGRESS_SCHEMA_VERSION,
                pid: std::process::id(),
                updated_at_monotonic_ms: monotonic_ms,
                phase: guard.last_phase.clone(),
                view: guard.last_view.clone(),
                items_done: guard.last_items_done,
                pages_done: guard.last_pages_done,
                wal_bytes,
                rss_kib,
                cursor: guard.last_cursor.clone(),
            };
            (guard.path.clone(), snap)
        };

        if let Some(path) = path
            && let Err(err) = write_json_atomic(&path, &snapshot)
        {
            eprintln!("[progress] failed to publish liveness heartbeat: {err}");
        }
    }

    /// Emit immediately on phase or view transitions.
    pub fn emit_transition(
        &self,
        phase: &str,
        view: Option<&str>,
        items_done: u64,
        pages_done: u64,
        cursor: Option<&str>,
    ) {
        self.emit_impl(phase, view, items_done, pages_done, cursor, true);
    }

    /// Emit if `min_interval` has elapsed since the previous write, or if `phase`/`view` changed.
    pub fn emit_tick(
        &self,
        phase: &str,
        view: Option<&str>,
        items_done: u64,
        pages_done: u64,
        cursor: Option<&str>,
    ) {
        self.emit_impl(phase, view, items_done, pages_done, cursor, false);
    }

    fn emit_impl(
        &self,
        phase: &str,
        view: Option<&str>,
        items_done: u64,
        pages_done: u64,
        cursor: Option<&str>,
        force: bool,
    ) {
        let clean_phase = sanitize_label(phase);
        let clean_view = view.map(sanitize_label).filter(|v| !v.is_empty());
        let clean_cursor = cursor.map(sanitize_cursor).filter(|c| !c.is_empty());

        // Fast-path throttle check before taking publish_lock or sampling `ps`.
        if !force {
            let Ok(guard) = self.inner.lock() else {
                return;
            };
            let transition = guard.last_phase != clean_phase || guard.last_view != clean_view;
            let interval_due = guard
                .last_emitted_at
                .is_none_or(|prev| prev.elapsed() >= guard.min_interval);
            if !transition && !interval_due {
                return;
            }
        }

        // Hold `publish_lock` across snapshot construction AND atomic file rename so
        // concurrent threads can never reorder stale progress snapshots on disk.
        let _pub_guard = match self.publish_lock.lock() {
            Ok(g) => g,
            Err(_) => return,
        };

        let wal_db = self.inner.lock().ok().and_then(|g| g.wal_watch_db.clone());
        let rss_kib = sample_rss_kib();
        let wal_bytes = wal_db.as_deref().map(sqlite_wal_bytes);
        let retiring = wal_db.as_deref().and_then(sqlite_retiring_generations);

        let (path, snapshot) = {
            let Ok(mut guard) = self.inner.lock() else {
                return;
            };
            let transition = guard.last_phase != clean_phase || guard.last_view != clean_view;
            if !force {
                let interval_due = guard
                    .last_emitted_at
                    .is_none_or(|prev| prev.elapsed() >= guard.min_interval);
                if !transition && !interval_due {
                    return;
                }
            }
            // Prevent concurrent workers within the same `(phase, view)` from publishing
            // out-of-order lower counters when threads race into `publish_lock`.
            let (effective_items, effective_pages, effective_cursor) = if !transition && !force {
                if items_done < guard.last_items_done || pages_done < guard.last_pages_done {
                    (
                        items_done.max(guard.last_items_done),
                        pages_done.max(guard.last_pages_done),
                        guard.last_cursor.clone().or(clean_cursor),
                    )
                } else {
                    (items_done, pages_done, clean_cursor)
                }
            } else {
                (items_done, pages_done, clean_cursor)
            };
            guard.record_samples(rss_kib, wal_bytes, retiring);
            let monotonic_ms = monotonic_clock_ms().max(guard.last_monotonic_ms);
            guard.last_monotonic_ms = monotonic_ms;
            guard.last_emitted_at = Some(Instant::now());
            guard.last_phase = clean_phase.clone();
            guard.last_view = clean_view.clone();
            guard.last_items_done = effective_items;
            guard.last_pages_done = effective_pages;
            guard.last_cursor = effective_cursor.clone();
            #[cfg(test)]
            {
                guard.emitted_count += 1;
            }

            let snap = ProgressSnapshot {
                schema_version: PROGRESS_SCHEMA_VERSION,
                pid: std::process::id(),
                updated_at_monotonic_ms: monotonic_ms,
                phase: clean_phase,
                view: clean_view,
                items_done: effective_items,
                pages_done: effective_pages,
                wal_bytes,
                rss_kib,
                cursor: effective_cursor,
            };
            (guard.path.clone(), snap)
        };

        if let Some(path) = path
            && let Err(err) = write_json_atomic(&path, &snapshot)
        {
            eprintln!("[progress] failed to write progress heartbeat: {err}");
        }
    }

    pub fn peak_rss_kib(&self) -> Option<u64> {
        self.inner.lock().ok().and_then(|g| g.peak_rss_kib)
    }

    #[cfg(any(target_os = "macos", test))]
    pub fn peak_rss_bytes(&self) -> Option<u64> {
        self.peak_rss_kib().map(|kib| kib.saturating_mul(1024))
    }

    #[cfg(any(target_os = "macos", test))]
    pub fn peak_wal_bytes(&self) -> Option<u64> {
        self.inner.lock().ok().and_then(|g| g.peak_wal_bytes)
    }

    #[cfg(any(target_os = "macos", test))]
    pub fn peak_retiring_generations(&self) -> usize {
        self.inner
            .lock()
            .ok()
            .map_or(0, |g| g.peak_retiring_generations)
    }

    #[cfg(any(target_os = "macos", test))]
    pub fn rss_samples(&self) -> usize {
        self.inner.lock().ok().map_or(0, |g| g.rss_samples)
    }

    #[cfg(test)]
    pub fn emitted_count(&self) -> u64 {
        self.inner.lock().ok().map_or(0, |g| g.emitted_count)
    }
}

/// Ensure there are no duplicate output path flags when validating optional outputs.
pub fn collect_optional_outputs<'a>(
    pairs: &[(&'a str, Option<&'a Path>)],
) -> Vec<(&'a str, &'a Path)> {
    pairs
        .iter()
        .filter_map(|&(label, opt)| opt.map(|p| (label, p)))
        .collect()
}

/// Collect unique optional protected paths.
pub fn collect_optional_paths<'a>(
    pairs: &[(&'a str, Option<&'a Path>)],
) -> Vec<(&'a str, &'a Path)> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for &(label, opt) in pairs {
        if let Some(p) = opt
            && seen.insert((label, p))
        {
            out.push((label, p));
        }
    }
    out
}
