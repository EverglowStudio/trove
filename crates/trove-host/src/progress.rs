//! Atomic low-cardinality progress heartbeat emission for long-running Trove host operations.
use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

const MAX_CURSOR_LEN: usize = 128;
const MAX_LABEL_LEN: usize = 128;

/// Low-cardinality progress heartbeat written atomically to `--progress-file`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProgressSnapshot {
    pub updated_at_monotonic_ms: u64,
    pub phase: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub view: Option<String>,
    pub items_done: u64,
    pub pages_done: u64,
    pub pending: u32,
    pub wal_bytes: u64,
    pub rss_kib: u64,
    pub cursor: String,
}

/// Business progress fields supplied by a caller when emitting a heartbeat.
#[derive(Clone, Copy, Debug)]
pub struct ProgressUpdate<'a> {
    pub phase: &'a str,
    pub view: Option<&'a str>,
    pub items_done: u64,
    pub pages_done: u64,
    pub pending: u32,
    pub cursor: &'a str,
}

/// Atomic writer for a run-scoped progress heartbeat JSON file.
pub struct ProgressEmitter {
    path: PathBuf,
    parent: PathBuf,
    file_name: String,
    wal_path: PathBuf,
    seq: AtomicU64,
}

impl ProgressEmitter {
    /// Validate the heartbeat destination path and bind it to `data_root`'s SQLite WAL.
    pub fn new(path: PathBuf, data_root: &Path) -> Result<Self> {
        let Some(raw) = path.to_str() else {
            return Err(Error::Invalid("UTF-8 --progress-file path required"));
        };
        if raw.is_empty() || raw.contains(['\0', '\n', '\r']) {
            return Err(Error::Invalid("invalid --progress-file path"));
        }
        let Some(file_name) = path.file_name().and_then(|name| name.to_str()) else {
            return Err(Error::Invalid("--progress-file requires a file name"));
        };
        if file_name.is_empty() || file_name == "." || file_name == ".." {
            return Err(Error::Invalid("--progress-file requires a file name"));
        }
        let parent = match path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
            _ => PathBuf::from("."),
        };
        let parent_meta = fs::metadata(&parent)?;
        if !parent_meta.is_dir() {
            return Err(Error::Invalid(
                "--progress-file parent must be an existing directory",
            ));
        }
        if let Ok(existing) = fs::symlink_metadata(&path)
            && existing.is_dir()
        {
            return Err(Error::Invalid("--progress-file must not be a directory"));
        }
        Ok(Self {
            wal_path: data_root.join("library.sqlite-wal"),
            file_name: file_name.to_owned(),
            parent,
            path,
            seq: AtomicU64::new(0),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Sample runtime telemetry and atomically publish a progress snapshot.
    pub fn emit(&self, update: ProgressUpdate<'_>) -> Result<ProgressSnapshot> {
        let snapshot = ProgressSnapshot {
            updated_at_monotonic_ms: monotonic_ms(),
            phase: sanitize_label(update.phase),
            view: update.view.map(sanitize_label),
            items_done: update.items_done,
            pages_done: update.pages_done,
            pending: update.pending,
            wal_bytes: file_len_or_zero(&self.wal_path),
            rss_kib: current_rss_kib(),
            cursor: sanitize_cursor(update.cursor),
        };
        self.write_snapshot(&snapshot)?;
        Ok(snapshot)
    }

    /// Best-effort heartbeat emit used on cleanup/error paths so primary errors stay intact.
    pub fn emit_best_effort(&self, update: ProgressUpdate<'_>) {
        if let Err(error) = self.emit(update) {
            tracing::warn!(
                target: "trove::host",
                operation = "progress_emit",
                error = %error,
                "failed to write progress heartbeat"
            );
        }
    }

    /// Atomically write an already-constructed snapshot via a sibling temp file and rename.
    pub fn write_snapshot(&self, snapshot: &ProgressSnapshot) -> Result<()> {
        let payload =
            serde_json::to_vec(snapshot).map_err(|_| Error::Invalid("progress encoding failed"))?;
        let pid = std::process::id();
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        let tmp_name = format!(".{}.tmp.{pid}.{seq}", self.file_name);
        let tmp_path = self.parent.join(tmp_name);
        let write_result = (|| -> std::io::Result<()> {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&tmp_path)?;
            file.write_all(&payload)?;
            file.write_all(b"\n")?;
            file.sync_all()?;
            drop(file);
            fs::rename(&tmp_path, &self.path)?;
            Ok(())
        })();
        if let Err(error) = write_result {
            let _ = fs::remove_file(&tmp_path);
            return Err(Error::from(error));
        }
        Ok(())
    }
}

/// Sanitize a progress cursor so credentials, DSNs, URLs, and raw filesystem paths never leak.
pub fn sanitize_cursor(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let lowered = trimmed.to_ascii_lowercase();
    const FORBIDDEN_PATTERNS: [&str; 12] = [
        "://",
        "postgres:",
        "postgresql:",
        "sqlite:",
        "bearer ",
        "token=",
        "password=",
        "secret=",
        "authorization",
        "@",
        "/",
        "\\",
    ];
    if FORBIDDEN_PATTERNS
        .iter()
        .any(|pattern| lowered.contains(pattern))
    {
        return "redacted".to_owned();
    }
    let mut out = String::with_capacity(trimmed.len().min(MAX_CURSOR_LEN));
    for byte in trimmed.bytes().take(MAX_CURSOR_LEN) {
        if byte.is_ascii_alphanumeric() || b"-_.:=,".contains(&byte) {
            out.push(byte as char);
        } else {
            out.push('_');
        }
    }
    out
}

fn sanitize_label(raw: &str) -> String {
    let mut out = String::new();
    for ch in raw.chars() {
        if ch.is_control() {
            continue;
        }
        if out.len() + ch.len_utf8() > MAX_LABEL_LEN {
            break;
        }
        out.push(ch);
    }
    out
}

/// Return the OS monotonic clock in milliseconds (`CLOCK_MONOTONIC`).
pub fn monotonic_ms() -> u64 {
    match nix::time::clock_gettime(nix::time::ClockId::CLOCK_MONOTONIC) {
        Ok(ts) => {
            let secs = u64::try_from(ts.tv_sec()).unwrap_or(0);
            let nanos = u64::try_from(ts.tv_nsec()).unwrap_or(0);
            secs.saturating_mul(1_000).saturating_add(nanos / 1_000_000)
        }
        Err(_) => 0,
    }
}

/// Return this process's peak resident set size in KiB via `getrusage(RUSAGE_SELF)`.
pub fn current_rss_kib() -> u64 {
    match nix::sys::resource::getrusage(nix::sys::resource::UsageWho::RUSAGE_SELF) {
        Ok(usage) => {
            let raw = u64::try_from(usage.max_rss()).unwrap_or(0);
            #[cfg(target_os = "macos")]
            {
                raw / 1024
            }
            #[cfg(not(target_os = "macos"))]
            {
                raw
            }
        }
        Err(_) => 0,
    }
}

fn file_len_or_zero(path: &Path) -> u64 {
    fs::symlink_metadata(path)
        .map(|meta| meta.len())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_cursor_redacts_secrets_urls_and_paths_while_keeping_bounded_tokens() {
        assert_eq!(
            sanitize_cursor("gen=2:head=120:chg=120:miss=0:writers=3"),
            "gen=2:head=120:chg=120:miss=0:writers=3"
        );
        for sensitive in [
            "postgres://user:secret-sentinel@db.local:5432/trove",
            "https://nas.local:8443/?token=secret-sentinel",
            "sqlite:///Users/alice/library.sqlite",
            "Bearer secret-sentinel-token",
            "cursor?token=secret-sentinel",
            "password=secret-sentinel",
            "/private/var/trove/data",
            "C:\\Users\\secret",
            "user@host:123",
        ] {
            let clean = sanitize_cursor(sensitive);
            assert_eq!(clean, "redacted", "failed to redact: {sensitive}");
            assert!(!clean.contains("secret"));
        }
        let oversized = "a".repeat(256);
        assert_eq!(sanitize_cursor(&oversized).len(), MAX_CURSOR_LEN);
    }

    #[test]
    fn emitter_writes_atomically_with_wal_bytes_rss_and_monotonic_ms() {
        let temp = tempfile::tempdir().unwrap();
        let data_root = temp.path().join("data");
        fs::create_dir_all(&data_root).unwrap();
        let wal = data_root.join("library.sqlite-wal");
        fs::write(&wal, vec![0xAB; 4096]).unwrap();

        let progress_path = temp.path().join("heartbeat.json");
        let emitter = ProgressEmitter::new(progress_path.clone(), &data_root).unwrap();

        let first = emitter
            .emit(ProgressUpdate {
                phase: "syncing",
                view: None,
                items_done: 10,
                pages_done: 3,
                pending: 2,
                cursor: "gen=1:head=12:chg=10:miss=4",
            })
            .unwrap();
        assert_eq!(first.phase, "syncing");
        assert_eq!(first.view, None);
        assert_eq!(first.items_done, 10);
        assert_eq!(first.pages_done, 3);
        assert_eq!(first.pending, 2);
        assert_eq!(first.wal_bytes, 4096);
        assert!(first.rss_kib > 0);
        assert!(first.updated_at_monotonic_ms > 0);
        assert_eq!(first.cursor, "gen=1:head=12:chg=10:miss=4");

        let second = emitter
            .emit(ProgressUpdate {
                phase: "publishing_views",
                view: Some("rated"),
                items_done: 1,
                pages_done: 1,
                pending: 0,
                cursor: "view=1/5",
            })
            .unwrap();
        assert!(second.updated_at_monotonic_ms >= first.updated_at_monotonic_ms);
        assert_eq!(second.view.as_deref(), Some("rated"));

        let parsed: ProgressSnapshot =
            serde_json::from_slice(&fs::read(&progress_path).unwrap()).unwrap();
        assert_eq!(parsed, second);

        // No leftover temporary sibling files remain after atomic rename.
        let entries: Vec<_> = fs::read_dir(temp.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        assert!(!entries.iter().any(|name| name.contains(".tmp.")));
    }

    #[test]
    fn emitter_rejects_missing_parent_or_directory_target() {
        let temp = tempfile::tempdir().unwrap();
        assert!(ProgressEmitter::new(temp.path().to_path_buf(), temp.path()).is_err());
        assert!(
            ProgressEmitter::new(temp.path().join("absent").join("hb.json"), temp.path()).is_err()
        );
    }
}
