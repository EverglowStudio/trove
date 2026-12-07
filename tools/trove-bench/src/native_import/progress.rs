//! Low-cardinality atomic progress heartbeat emitter with strict secret/DSN redaction.
use super::{bundle::BoxError, importer::sample_rss_kib};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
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

/// Atomically serialize JSON to `path` via a same-directory temp file + fsync + POSIX rename.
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
    let mut os = db_path.as_os_str().to_os_string();
    os.push("-wal");
    fs::metadata(PathBuf::from(os))
        .map(|meta| meta.len())
        .unwrap_or(0)
}

fn is_sensitive_key(raw_key: &str) -> bool {
    let key = raw_key
        .trim_matches(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '-')
        .to_ascii_lowercase();
    if key.is_empty() {
        return false;
    }
    const SENSITIVE_EXACT: &[&str] = &[
        "key", "sig", "pwd", "dsn", "auth", "pass", "secret", "token", "cookie", "passwd",
        "apikey", "bearer",
    ];
    if SENSITIVE_EXACT.contains(&key.as_str()) {
        return true;
    }
    const SENSITIVE_SUBSTRINGS: &[&str] = &[
        "password",
        "passwd",
        "secret",
        "token",
        "credential",
        "authorization",
        "cookie",
        "session",
        "signature",
        "api_key",
        "apikey",
        "access_key",
        "private_key",
        "dsn",
    ];
    SENSITIVE_SUBSTRINGS.iter().any(|needle| key.contains(needle))
}

fn looks_like_scheme(prefix: &str) -> bool {
    let mut chars = prefix.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    first.is_ascii_alphabetic()
        && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
}

fn redact_query_or_kv(token: &str) -> String {
    if token.contains('?') || token.contains('&') || token.contains(';') {
        let mut out = String::with_capacity(token.len());
        let mut segment_start = 0usize;
        for (idx, ch) in token.char_indices() {
            if matches!(ch, '?' | '&' | ';') {
                out.push_str(&redact_single_kv(&token[segment_start..idx]));
                out.push(ch);
                segment_start = idx + ch.len_utf8();
            }
        }
        out.push_str(&redact_single_kv(&token[segment_start..]));
        return out;
    }
    redact_single_kv(token)
}

fn redact_single_kv(segment: &str) -> String {
    if let Some((lhs, rhs)) = segment.split_once('=') {
        if is_sensitive_key(lhs) {
            return format!("{lhs}=[redacted]");
        }
        if contains_uri_scheme(rhs) {
            return format!("{lhs}=[redacted-url]");
        }
        if looks_like_userinfo_authority(rhs) {
            return format!("{lhs}=[redacted-authority]");
        }
    }
    if let Some((lhs, rhs)) = segment.split_once(':')
        && !rhs.is_empty()
        && is_sensitive_key(lhs)
    {
        return format!("{lhs}:[redacted]");
    }
    segment.to_owned()
}

fn contains_uri_scheme(token: &str) -> bool {
    if let Some((scheme, _rest)) = token.split_once("://") {
        let candidate = scheme
            .rsplit(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '+' | '-' | '.'))
            .next()
            .unwrap_or("");
        return looks_like_scheme(candidate);
    }
    false
}

fn looks_like_userinfo_authority(token: &str) -> bool {
    if let Some((userinfo, host)) = token.split_once('@')
        && !host.is_empty()
        && let Some((user, pass)) = userinfo.split_once(':')
    {
        return !user.is_empty() && !pass.is_empty();
    }
    false
}

fn redact_token(token: &str) -> String {
    if let Some((lhs, rhs)) = token.split_once('=')
        && contains_uri_scheme(rhs)
    {
        return format!("{lhs}=[redacted-url]");
    }
    if contains_uri_scheme(token) {
        return "[redacted-url]".to_owned();
    }
    if looks_like_userinfo_authority(token) {
        return "[redacted-authority]".to_owned();
    }
    redact_query_or_kv(token)
}

fn truncate_utf8_with_ellipsis(input: &str, max_bytes: usize) -> String {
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

/// Sanitize and length-bound a diagnostic cursor string, redacting any DSN, URI,
/// embedded credentials, auth scheme payloads, or sensitive key/value fields.
pub fn sanitize_cursor(raw: &str) -> String {
    sanitize_bounded(raw, MAX_CURSOR_BYTES)
}

/// Sanitize a low-cardinality phase or view label.
pub fn sanitize_label(raw: &str) -> String {
    sanitize_bounded(raw, MAX_LABEL_BYTES)
}

fn sanitize_bounded(raw: &str, max_bytes: usize) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let tokens: Vec<&str> = cleaned.split_whitespace().collect();
    let mut out = Vec::with_capacity(tokens.len());
    let mut redact_next = false;
    for token in tokens {
        if redact_next {
            out.push("[redacted]".to_owned());
            redact_next = false;
            continue;
        }
        let lower = token.to_ascii_lowercase();
        if matches!(lower.as_str(), "bearer" | "basic") {
            out.push(token.to_owned());
            redact_next = true;
            continue;
        }
        out.push(redact_token(token));
    }
    let joined = out.join(" ");
    truncate_utf8_with_ellipsis(joined.trim(), max_bytes)
}

#[derive(Debug)]
struct EmitterState {
    path: Option<PathBuf>,
    wal_watch_db: Option<PathBuf>,
    started_at: Instant,
    min_interval: Duration,
    last_emitted_at: Option<Instant>,
    last_monotonic_ms: u64,
    last_phase: Option<String>,
    last_view: Option<String>,
    peak_rss_kib: Option<u64>,
    peak_wal_bytes: Option<u64>,
    rss_samples: usize,
    emitted_count: u64,
}

/// Thread-safe, low-cardinality atomic progress heartbeat emitter.
#[derive(Clone, Debug)]
pub struct ProgressEmitter {
    inner: Arc<Mutex<EmitterState>>,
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
                started_at: Instant::now(),
                min_interval,
                last_emitted_at: None,
                last_monotonic_ms: 0,
                last_phase: None,
                last_view: None,
                peak_rss_kib: None,
                peak_wal_bytes: None,
                rss_samples: 0,
                emitted_count: 0,
            })),
        }
    }

    pub fn set_wal_watch_db(&self, db_path: Option<PathBuf>) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.wal_watch_db = db_path;
        }
    }

    /// Sample RSS and WAL without necessarily forcing a progress file write.
    pub fn sample_resources(&self) {
        let wal_db = self
            .inner
            .lock()
            .ok()
            .and_then(|g| g.wal_watch_db.clone());
        let rss = sample_rss_kib();
        let wal = wal_db.as_deref().map(sqlite_wal_bytes);
        if let Ok(mut guard) = self.inner.lock() {
            if let Some(r) = rss {
                guard.rss_samples += 1;
                guard.peak_rss_kib = Some(guard.peak_rss_kib.map_or(r, |prev| prev.max(r)));
            }
            if let Some(w) = wal {
                guard.peak_wal_bytes = Some(guard.peak_wal_bytes.map_or(w, |prev| prev.max(w)));
            }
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
        let clean_view = view
            .map(sanitize_label)
            .filter(|v| !v.is_empty());

        let (should_emit, path, wal_db) = {
            let Ok(guard) = self.inner.lock() else {
                return;
            };
            let transition = guard.last_phase.as_deref() != Some(clean_phase.as_str())
                || guard.last_view != clean_view;
            let interval_due = guard
                .last_emitted_at
                .is_none_or(|prev| prev.elapsed() >= guard.min_interval);
            (
                force || transition || interval_due,
                guard.path.clone(),
                guard.wal_watch_db.clone(),
            )
        };
        if !should_emit {
            return;
        }

        let rss_kib = sample_rss_kib();
        let wal_bytes = wal_db.as_deref().map(sqlite_wal_bytes);
        let clean_cursor = cursor
            .map(sanitize_cursor)
            .filter(|c| !c.is_empty());

        let snapshot = {
            let Ok(mut guard) = self.inner.lock() else {
                return;
            };
            if let Some(r) = rss_kib {
                guard.rss_samples += 1;
                guard.peak_rss_kib = Some(guard.peak_rss_kib.map_or(r, |prev| prev.max(r)));
            }
            if let Some(w) = wal_bytes {
                guard.peak_wal_bytes = Some(guard.peak_wal_bytes.map_or(w, |prev| prev.max(w)));
            }
            let elapsed = u64::try_from(guard.started_at.elapsed().as_millis()).unwrap_or(u64::MAX);
            let monotonic_ms = elapsed.max(guard.last_monotonic_ms);
            guard.last_monotonic_ms = monotonic_ms;
            guard.last_emitted_at = Some(Instant::now());
            guard.last_phase = Some(clean_phase.clone());
            guard.last_view = clean_view.clone();
            guard.emitted_count += 1;

            ProgressSnapshot {
                schema_version: PROGRESS_SCHEMA_VERSION,
                pid: std::process::id(),
                updated_at_monotonic_ms: monotonic_ms,
                phase: clean_phase,
                view: clean_view,
                items_done,
                pages_done,
                wal_bytes,
                rss_kib,
                cursor: clean_cursor,
            }
        };

        if let Some(path) = path
            && let Err(err) = write_json_atomic(&path, &snapshot)
        {
            eprintln!(
                "[progress] failed to write progress heartbeat {}: {err}",
                path.display()
            );
        }
    }

    pub fn peak_rss_kib(&self) -> Option<u64> {
        self.inner.lock().ok().and_then(|g| g.peak_rss_kib)
    }

    pub fn peak_wal_bytes(&self) -> Option<u64> {
        self.inner.lock().ok().and_then(|g| g.peak_wal_bytes)
    }

    pub fn rss_samples(&self) -> usize {
        self.inner.lock().ok().map_or(0, |g| g.rss_samples)
    }

    #[cfg(test)]
    pub fn emitted_count(&self) -> u64 {
        self.inner.lock().ok().map_or(0, |g| g.emitted_count)
    }
}
